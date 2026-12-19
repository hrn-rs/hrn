//! Orchestration engine ([`RelayEngine`]) wiring [`ChatSource`], [`PolicyGuard`], [`Router`],
//! [`DigestBuilder`], [`DlpRedactor`], [`RelayStore`], and daemon `side-query`.

use crate::config::{DeliveryMode, RelayFileConfig, SourceConfig, SourceKind};
use crate::digest::DigestBuilder;
use crate::dlp::DlpRedactor;
use crate::mock_source::LoopbackMockSource;
use crate::policy::{PolicyDecision, PolicyGuard};
use crate::router::{RouteDecision, RouteLevel, Router};
use crate::source::{ChatSource, ClaimOutcome, IncomingChatEvent, PostReplyRequest};
use crate::sse_source::SseTrackerSource;
use crate::store::{
    DraftStatus, EventStatusUpdate, MessageRoute, RelayDraft, RelayStore, RelayStoreSummary,
    ThreadRoute,
};
use hrn_edge_ipc::auth::now_unix_ms;
use hrn_edge_ipc::{IpcClient, SideQueryRequest, SideQueryResponse, TabDto, WorkspaceDto};
use hrn_kernel::{BoxFuture, CancelFlag, HrnError, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use tokio::task::JoinSet;

/// Backend abstraction over `hrn daemon` loopback HTTP IPC (mockable in tests).
pub trait SideQueryBackend: Send + Sync + 'static {
    /// List live tabs visible under this relay's credentials.
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>>;
    /// List workspaces known to the daemon (best-effort empty for workspace-scoped tokens).
    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>>;
    /// Execute a strictly read-only `side-query` against `tab_id`.
    fn side_query(
        &self,
        tab_id: String,
        req: SideQueryRequest,
    ) -> BoxFuture<Result<SideQueryResponse>>;
}

/// Production [`SideQueryBackend`] communicating with `hrn daemon` over loopback HTTP IPC.
#[derive(Clone)]
pub struct DaemonSideQueryBackend {
    client: IpcClient,
    workspace_scope: Option<String>,
}

impl DaemonSideQueryBackend {
    /// Create a backend using `client` (either daemon admin token or `HRN_WS_TOKEN` when
    /// `workspace_scope` is `Some(ws_id)`).
    #[must_use]
    pub const fn new(client: IpcClient, workspace_scope: Option<String>) -> Self {
        Self {
            client,
            workspace_scope,
        }
    }
}

impl SideQueryBackend for DaemonSideQueryBackend {
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        let client = self.client.clone();
        let ws = self.workspace_scope.clone();
        Box::pin(async move {
            match ws {
                Some(ws_id) => client.ws_list_tabs(&ws_id).await,
                None => client.list_tabs().await,
            }
        })
    }

    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>> {
        let client = self.client.clone();
        let ws = self.workspace_scope.clone();
        Box::pin(async move {
            if ws.is_some() {
                // Workspace-scoped `HRN_WS_TOKEN` cannot list global workspaces.
                return Ok(Vec::new());
            }
            client.list_workspaces().await
        })
    }

    fn side_query(
        &self,
        tab_id: String,
        mut req: SideQueryRequest,
    ) -> BoxFuture<Result<SideQueryResponse>> {
        let client = self.client.clone();
        let ws = self.workspace_scope.clone();
        req.read_only = true;
        Box::pin(async move {
            match ws {
                Some(ws_id) => client.ws_side_query(&ws_id, &tab_id, &req).await,
                None => client.side_query_as_relay(&tab_id, &req).await,
            }
        })
    }
}

/// Outcome of processing a single [`IncomingChatEvent`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum EventOutcome {
    /// Event ID was already seen in `relay_events` (idempotent skip).
    Duplicate,
    /// Ignored by policy guard (self-author, bot, empty body, or self-marker).
    Ignored {
        /// Reason for ignoring.
        reason: String,
    },
    /// Blocked by thread reply budget, cooldown, or global rate limit.
    RateLimited {
        /// Reason for rate limiting.
        reason: String,
    },
    /// No live allowlisted tab matched any of the 4 routing levels.
    Unroutable,
    /// Upstream `claim_reply` lease was already held by another worker.
    LeaseConflict {
        /// Optional holder reported by upstream.
        owner: Option<String>,
    },
    /// Processed in `passive` mode (observed only; no draft or reply).
    Observed {
        /// Target tab that answered the side-query.
        target_tab: String,
        /// Routing level used.
        route_level: RouteLevel,
        /// Whether DLP redaction fired.
        redacted: bool,
    },
    /// Persisted to `relay_drafts` in `assisted` mode awaiting human approval.
    Drafted {
        /// Draft identifier (`drf_...`).
        draft_id: String,
        /// Target tab that produced the draft.
        target_tab: String,
        /// Routing level used.
        route_level: RouteLevel,
        /// Whether DLP redaction fired.
        redacted: bool,
    },
    /// Automatically posted in `auto-reply` mode.
    Replied {
        /// Upstream message identifier returned by `post_reply`.
        message_id: String,
        /// Target tab that answered.
        target_tab: String,
        /// Routing level used.
        route_level: RouteLevel,
        /// Whether DLP redaction fired.
        redacted: bool,
    },
}

/// Summary returned by [`RelayEngine::run_once`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunOnceReport {
    /// Total events pulled from enabled sources.
    pub processed: usize,
    /// Events skipped as duplicates.
    pub duplicates: usize,
    /// Events ignored or rate-limited.
    pub skipped: usize,
    /// Drafts created in `assisted` mode.
    pub drafted: usize,
    /// Replies sent directly in `auto-reply` mode.
    pub replied: usize,
    /// Events observed in `passive` mode.
    pub observed: usize,
    /// Errors encountered while processing individual events.
    pub errors: Vec<String>,
}

/// Per-source configuration summary included in [`RelayStatusReport`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceStatusDto {
    /// Source identifier.
    pub id: String,
    /// Adapter kind.
    pub kind: SourceKind,
    /// Enabled flag.
    pub enabled: bool,
    /// Active delivery mode.
    pub delivery_mode: DeliveryMode,
    /// Allowlisted workspace IDs.
    pub workspace_allowlist: Vec<String>,
    /// Whether L3 Director fallback is opted in.
    pub allow_director_fallback: bool,
    /// Persisted `Last-Event-ID` cursor, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_id: Option<String>,
}

/// Full status payload surfaced by `hrn relay status` and `GET /v1/relay/status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayStatusReport {
    /// Configured sources and their active cursors.
    pub sources: Vec<SourceStatusDto>,
    /// Aggregate SQLite store counters.
    pub store: RelayStoreSummary,
}

struct RegisteredSource {
    config: SourceConfig,
    adapter: Arc<dyn ChatSource>,
}

/// Core sidecar engine coordinating event ingestion, routing, `side-query`, DLP, and drafts.
pub struct RelayEngine {
    store: Arc<RelayStore>,
    backend: Arc<dyn SideQueryBackend>,
    dlp: DlpRedactor,
    digest: DigestBuilder,
    router: Router,
    sources: HashMap<String, RegisteredSource>,
    source_order: Vec<String>,
}

impl RelayEngine {
    /// Construct a [`RelayEngine`] from explicit components (ideal for tests and custom wiring).
    pub fn new(
        store: Arc<RelayStore>,
        backend: Arc<dyn SideQueryBackend>,
        dlp: DlpRedactor,
    ) -> Self {
        Self {
            store,
            backend,
            dlp,
            digest: DigestBuilder::default(),
            router: Router,
            sources: HashMap::new(),
            source_order: Vec::new(),
        }
    }

    /// Construct a [`RelayEngine`] and instantiate adapters for all sources in `cfg`.
    pub fn from_config(
        cfg: &RelayFileConfig,
        store: Arc<RelayStore>,
        backend: Arc<dyn SideQueryBackend>,
    ) -> Result<Self> {
        let dlp = DlpRedactor::from_config(&cfg.dlp)?;
        let mut engine = Self::new(store, backend, dlp);
        for src in &cfg.sources {
            let adapter: Arc<dyn ChatSource> = match src.kind {
                SourceKind::SseTracker => Arc::new(SseTrackerSource::new(src.clone())?),
                SourceKind::LoopbackMock => {
                    let mock = match src.mock_events_file.as_deref() {
                        Some(path) => LoopbackMockSource::from_jsonl_file(src.id.clone(), path)?,
                        None => LoopbackMockSource::new(src.id.clone()),
                    };
                    Arc::new(mock)
                }
            };
            engine.register_source(src.clone(), adapter);
        }
        Ok(engine)
    }

    /// Register a [`ChatSource`] adapter with its [`SourceConfig`].
    pub fn register_source(&mut self, config: SourceConfig, adapter: Arc<dyn ChatSource>) {
        let id = config.id.clone();
        if !self.sources.contains_key(&id) {
            self.source_order.push(id.clone());
        }
        self.sources
            .insert(id, RegisteredSource { config, adapter });
    }

    /// Access the underlying durable [`RelayStore`].
    #[must_use]
    pub fn store(&self) -> &Arc<RelayStore> {
        &self.store
    }

    /// Return current relay status, configured sources, cursors, and draft counts.
    pub fn status(&self) -> Result<RelayStatusReport> {
        let summary = self.store.status_summary()?;
        let cursor_map: HashMap<&str, &str> = summary
            .cursors
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let mut sources = Vec::with_capacity(self.source_order.len());
        for id in &self.source_order {
            if let Some(reg) = self.sources.get(id) {
                sources.push(SourceStatusDto {
                    id: reg.config.id.clone(),
                    kind: reg.config.kind,
                    enabled: reg.config.enabled,
                    delivery_mode: reg.config.delivery_mode,
                    workspace_allowlist: reg.config.workspace_allowlist.clone(),
                    allow_director_fallback: reg.config.allow_director_fallback,
                    last_event_id: cursor_map.get(id.as_str()).map(|s| (*s).to_owned()),
                });
            }
        }
        Ok(RelayStatusReport {
            sources,
            store: summary,
        })
    }

    /// List pending (or all) drafts from `relay_drafts`.
    pub fn list_drafts(&self, include_decided: bool) -> Result<Vec<RelayDraft>> {
        self.store.list_drafts(include_decided)
    }

    /// Process a single [`IncomingChatEvent`] end-to-end for registered source `source_id`.
    pub async fn process_event_for_source(
        &self,
        source_id: &str,
        event: IncomingChatEvent,
    ) -> Result<EventOutcome> {
        let reg = self
            .sources
            .get(source_id)
            .ok_or_else(|| HrnError::Config(format!("unknown relay source `{source_id}`")))?;
        self.process_event(&reg.adapter, &reg.config, event).await
    }

    /// Process one [`IncomingChatEvent`] through idempotency, policy, 4-level routing,
    /// read-only `side-query`, DLP redaction, and configured delivery mode.
    pub async fn process_event(
        &self,
        source: &Arc<dyn ChatSource>,
        cfg: &SourceConfig,
        event: IncomingChatEvent,
    ) -> Result<EventOutcome> {
        let now_ms = now_unix_ms();
        let _ = self.store.set_cursor(&cfg.id, &event.event_id, now_ms);
        if !self
            .store
            .try_claim_event(&cfg.id, &event.event_id, &event.thread_id, now_ms)?
        {
            return Ok(EventOutcome::Duplicate);
        }

        let guard = PolicyGuard::new(cfg.clone());
        if let Some(early) = self.evaluate_event_policy(&guard, cfg, &event, now_ms)? {
            return Ok(early);
        }

        let live_tabs = self.backend.list_tabs().await?;
        let workspaces = self.backend.list_workspaces().await.unwrap_or_default();
        let thread = source.fetch_thread(&event.thread_id, 12).await.ok();
        let Some(decision) = self.router.route(
            cfg,
            &event,
            thread.as_ref(),
            &live_tabs,
            &workspaces,
            &self.store,
        )?
        else {
            self.record_status(
                &cfg.id,
                &event.event_id,
                "unroutable",
                None,
                None,
                Some("no allowlisted live tab matched"),
            );
            return Ok(EventOutcome::Unroutable);
        };
        if !guard.is_tab_allowed(&decision.tab) {
            self.record_status(
                &cfg.id,
                &event.event_id,
                "blocked",
                Some(&decision.tab.id),
                None,
                Some("target tab rejected by workspace allowlist"),
            );
            return Ok(EventOutcome::Unroutable);
        }

        let lease_id = match self
            .maybe_claim_auto_reply_lease(source, cfg, &event, &decision.tab.id)
            .await?
        {
            LeaseStep::Proceed(lease) => lease,
            LeaseStep::Conflict(owner) => return Ok(EventOutcome::LeaseConflict { owner }),
        };

        let built = self.digest.build(&event, thread.as_ref());
        let mut sq_req = SideQueryRequest {
            prompt: built.prompt,
            thread_digest: built.thread_digest,
            skill: decision.matched_skill.clone(),
            read_only: true,
            max_tool_calls: Some(cfg.max_tool_calls),
            provider_override: cfg.provider_override.clone(),
        };
        guard.enforce_side_query_request(&mut sq_req);

        let sq_resp = match self
            .backend
            .side_query(decision.tab.id.clone(), sq_req)
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                self.record_status(
                    &cfg.id,
                    &event.event_id,
                    "failed",
                    Some(&decision.tab.id),
                    None,
                    Some(&err.to_string()),
                );
                return Err(err);
            }
        };

        let disallowed_paths = guard.disallowed_workspace_paths(&workspaces);
        self.deliver_side_query_result(
            source,
            cfg,
            &event,
            &decision,
            sq_resp,
            &disallowed_paths,
            lease_id,
        )
        .await
    }

    fn evaluate_event_policy(
        &self,
        guard: &PolicyGuard,
        cfg: &SourceConfig,
        event: &IncomingChatEvent,
        now_ms: u64,
    ) -> Result<Option<EventOutcome>> {
        let stats = self
            .store
            .get_thread_reply_stats(&cfg.id, &event.thread_id)?;
        let recent_global = self
            .store
            .count_recent_replies(&cfg.id, now_ms.saturating_sub(60_000))?;
        match guard.check_incoming_event(event, &stats, recent_global, now_ms) {
            PolicyDecision::Allow => Ok(None),
            PolicyDecision::Ignore(reason) => {
                self.record_status(
                    &cfg.id,
                    &event.event_id,
                    "ignored",
                    None,
                    None,
                    Some(&reason),
                );
                Ok(Some(EventOutcome::Ignored { reason }))
            }
            PolicyDecision::RateLimited(reason) => {
                self.record_status(
                    &cfg.id,
                    &event.event_id,
                    "rate_limited",
                    None,
                    None,
                    Some(&reason),
                );
                Ok(Some(EventOutcome::RateLimited { reason }))
            }
        }
    }

    async fn maybe_claim_auto_reply_lease(
        &self,
        source: &Arc<dyn ChatSource>,
        cfg: &SourceConfig,
        event: &IncomingChatEvent,
        tab_id: &str,
    ) -> Result<LeaseStep> {
        if cfg.delivery_mode != DeliveryMode::AutoReply {
            return Ok(LeaseStep::Proceed(None));
        }
        match source
            .claim_reply(&event.thread_id, &event.event_id, cfg.lease_ttl_secs)
            .await?
        {
            ClaimOutcome::Claimed { lease_id } => Ok(LeaseStep::Proceed(Some(lease_id))),
            ClaimOutcome::AlreadyClaimed { owner } => {
                self.record_status(
                    &cfg.id,
                    &event.event_id,
                    "lease_conflict",
                    Some(tab_id),
                    None,
                    owner.as_deref(),
                );
                Ok(LeaseStep::Conflict(owner))
            }
        }
    }

    fn record_status(
        &self,
        source_id: &str,
        event_id: &str,
        status: &str,
        target_tab: Option<&str>,
        draft_id: Option<&str>,
        error: Option<&str>,
    ) {
        let _ = self.store.update_event_status(
            source_id,
            event_id,
            EventStatusUpdate {
                status,
                target_tab,
                draft_id,
                error,
                now_ms: now_unix_ms(),
            },
        );
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal delivery helper receives already-validated routing and DLP inputs"
    )]
    async fn deliver_side_query_result(
        &self,
        source: &Arc<dyn ChatSource>,
        cfg: &SourceConfig,
        event: &IncomingChatEvent,
        decision: &RouteDecision,
        sq_resp: SideQueryResponse,
        disallowed_paths: &[String],
        lease_id: Option<String>,
    ) -> Result<EventOutcome> {
        let answer_dlp = self.dlp.redact(&sq_resp.answer, disallowed_paths);
        let digest_dlp = self.dlp.redact(&sq_resp.digest, disallowed_paths);
        let redacted = sq_resp.redacted || answer_dlp.redacted || digest_dlp.redacted;

        let _ = self.store.upsert_thread_route(&ThreadRoute {
            source_id: cfg.id.clone(),
            thread_id: event.thread_id.clone(),
            tab_id: decision.tab.id.clone(),
            workspace_id: decision.tab.workspace_id.clone(),
            skill: sq_resp
                .skill_used
                .clone()
                .or_else(|| decision.matched_skill.clone()),
            updated_at_ms: now_unix_ms(),
        });

        match cfg.delivery_mode {
            DeliveryMode::Passive => {
                self.record_status(
                    &cfg.id,
                    &event.event_id,
                    "observed",
                    Some(&decision.tab.id),
                    None,
                    None,
                );
                Ok(EventOutcome::Observed {
                    target_tab: decision.tab.id.clone(),
                    route_level: decision.level,
                    redacted,
                })
            }
            DeliveryMode::Assisted => self.store_assisted_draft(
                cfg,
                event,
                decision,
                sq_resp.provider,
                sq_resp.skill_used,
                digest_dlp.text,
                answer_dlp.text,
                redacted,
            ),
            DeliveryMode::AutoReply => {
                self.publish_auto_reply(
                    source,
                    cfg,
                    event,
                    decision,
                    lease_id,
                    answer_dlp.text,
                    redacted,
                )
                .await
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "draft persistence helper packs validated fields for SQLite insert"
    )]
    fn store_assisted_draft(
        &self,
        cfg: &SourceConfig,
        event: &IncomingChatEvent,
        decision: &RouteDecision,
        provider: String,
        skill_used: Option<String>,
        prompt_digest: String,
        answer: String,
        redacted: bool,
    ) -> Result<EventOutcome> {
        let draft_id = next_draft_id();
        let draft = RelayDraft {
            id: draft_id.clone(),
            source_id: cfg.id.clone(),
            event_id: event.event_id.clone(),
            thread_id: event.thread_id.clone(),
            reply_to_message_id: Some(event.message_id.clone()),
            target_tab: decision.tab.id.clone(),
            workspace_id: decision.tab.workspace_id.clone(),
            provider,
            skill_used,
            prompt_digest,
            answer,
            redacted,
            status: DraftStatus::Pending,
            posted_message_id: None,
            reject_reason: None,
            created_at_ms: now_unix_ms(),
            decided_at_ms: None,
            error: None,
        };
        self.store.insert_draft(&draft)?;
        self.record_status(
            &cfg.id,
            &event.event_id,
            "drafted",
            Some(&decision.tab.id),
            Some(&draft_id),
            None,
        );
        Ok(EventOutcome::Drafted {
            draft_id,
            target_tab: decision.tab.id.clone(),
            route_level: decision.level,
            redacted,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "auto-reply publisher receives validated route, lease, and redacted answer"
    )]
    async fn publish_auto_reply(
        &self,
        source: &Arc<dyn ChatSource>,
        cfg: &SourceConfig,
        event: &IncomingChatEvent,
        decision: &RouteDecision,
        lease_id: Option<String>,
        body: String,
        redacted: bool,
    ) -> Result<EventOutcome> {
        let posted = source
            .post_reply(PostReplyRequest {
                thread_id: event.thread_id.clone(),
                reply_to_message_id: Some(event.message_id.clone()),
                lease_id,
                body,
                idempotency_key: format!("{}:{}", cfg.id, event.event_id),
            })
            .await?;
        let done_ms = now_unix_ms();
        let _ = self.store.insert_message_route(&MessageRoute {
            source_id: cfg.id.clone(),
            message_id: posted.message_id.clone(),
            thread_id: event.thread_id.clone(),
            tab_id: decision.tab.id.clone(),
            workspace_id: decision.tab.workspace_id.clone(),
            created_at_ms: done_ms,
        });
        let _ = self
            .store
            .record_thread_reply(&cfg.id, &event.thread_id, done_ms);
        self.record_status(
            &cfg.id,
            &event.event_id,
            "replied",
            Some(&decision.tab.id),
            None,
            None,
        );
        Ok(EventOutcome::Replied {
            message_id: posted.message_id,
            target_tab: decision.tab.id.clone(),
            route_level: decision.level,
            redacted,
        })
    }

    /// Atomically approve and publish a `pending` draft (CAS `pending -> sending -> sent`),
    /// re-running [`DlpRedactor`] and acquiring an upstream `claim_reply` lease before posting.
    pub async fn approve_draft(&self, draft_id: &str) -> Result<RelayDraft> {
        let Some(draft) = self.store.claim_draft_for_send(draft_id, now_unix_ms())? else {
            return match self.store.get_draft(draft_id)? {
                None => Err(HrnError::Store(format!("unknown draft `{draft_id}`"))),
                Some(existing) => Err(HrnError::Config(format!(
                    "draft `{draft_id}` cannot be approved (status is `{}`)",
                    existing.status.as_str()
                ))),
            };
        };

        let Some(reg) = self.sources.get(&draft.source_id) else {
            let msg = format!(
                "unknown source `{}` for draft `{draft_id}`",
                draft.source_id
            );
            let _ = self.store.mark_draft_failed(draft_id, &msg, now_unix_ms());
            return Err(HrnError::Config(msg));
        };

        let guard = PolicyGuard::new(reg.config.clone());
        if let Some(ws) = draft.workspace_id.as_deref()
            && !guard.is_workspace_allowed(ws)
        {
            let msg = format!("draft workspace `{ws}` is no longer in workspace_allowlist");
            let _ = self.store.mark_draft_failed(draft_id, &msg, now_unix_ms());
            return Err(HrnError::Auth(msg));
        }

        let lease_id = self.claim_draft_lease(reg, &draft).await?;
        let workspaces = self.backend.list_workspaces().await.unwrap_or_default();
        let disallowed_paths = guard.disallowed_workspace_paths(&workspaces);
        let final_dlp = self.dlp.redact(&draft.answer, &disallowed_paths);
        let redacted = draft.redacted || final_dlp.redacted;

        let posted = match reg
            .adapter
            .post_reply(PostReplyRequest {
                thread_id: draft.thread_id.clone(),
                reply_to_message_id: draft.reply_to_message_id.clone(),
                lease_id,
                body: final_dlp.text.clone(),
                idempotency_key: format!("draft:{}", draft.id),
            })
            .await
        {
            Ok(res) => res,
            Err(err) => {
                let _ = self
                    .store
                    .mark_draft_failed(draft_id, &err.to_string(), now_unix_ms());
                return Err(err);
            }
        };

        let done_ms = now_unix_ms();
        self.store.mark_draft_sent(
            draft_id,
            &posted.message_id,
            &final_dlp.text,
            redacted,
            done_ms,
        )?;
        let _ = self.store.insert_message_route(&MessageRoute {
            source_id: draft.source_id.clone(),
            message_id: posted.message_id,
            thread_id: draft.thread_id.clone(),
            tab_id: draft.target_tab.clone(),
            workspace_id: draft.workspace_id.clone(),
            created_at_ms: done_ms,
        });
        let _ = self
            .store
            .record_thread_reply(&draft.source_id, &draft.thread_id, done_ms);
        self.record_status(
            &draft.source_id,
            &draft.event_id,
            "replied",
            Some(&draft.target_tab),
            Some(&draft.id),
            None,
        );

        self.store
            .get_draft(draft_id)?
            .ok_or_else(|| HrnError::Store(format!("draft `{draft_id}` vanished after send")))
    }

    async fn claim_draft_lease(
        &self,
        reg: &RegisteredSource,
        draft: &RelayDraft,
    ) -> Result<Option<String>> {
        match reg
            .adapter
            .claim_reply(&draft.thread_id, &draft.event_id, reg.config.lease_ttl_secs)
            .await
        {
            Ok(ClaimOutcome::Claimed { lease_id }) => Ok(Some(lease_id)),
            Ok(ClaimOutcome::AlreadyClaimed { owner }) => {
                let msg = format!(
                    "reply lease already claimed by `{}`",
                    owner.as_deref().unwrap_or("other")
                );
                let _ = self.store.mark_draft_failed(&draft.id, &msg, now_unix_ms());
                Err(HrnError::Config(msg))
            }
            Err(err) => {
                let _ = self
                    .store
                    .mark_draft_failed(&draft.id, &err.to_string(), now_unix_ms());
                Err(err)
            }
        }
    }

    /// Update the body of a `pending` draft after running DLP redaction.
    pub fn edit_draft(&self, draft_id: &str, new_answer: &str) -> Result<RelayDraft> {
        let trimmed = new_answer.trim();
        if trimmed.is_empty() {
            return Err(HrnError::Config(
                "draft answer must not be empty".to_owned(),
            ));
        }
        let existing = self
            .store
            .get_draft(draft_id)?
            .ok_or_else(|| HrnError::Store(format!("unknown draft `{draft_id}`")))?;
        if existing.status != DraftStatus::Pending {
            return Err(HrnError::Config(format!(
                "draft `{draft_id}` cannot be edited (status is `{}`)",
                existing.status.as_str()
            )));
        }
        let dlp = self.dlp.redact(trimmed, &[]);
        let redacted = existing.redacted || dlp.redacted;
        let changed = self.store.edit_draft(draft_id, &dlp.text, redacted)?;
        if !changed {
            return match self.store.get_draft(draft_id)? {
                None => Err(HrnError::Store(format!("unknown draft `{draft_id}`"))),
                Some(now) => Err(HrnError::Config(format!(
                    "draft `{draft_id}` cannot be edited (status is `{}`)",
                    now.status.as_str()
                ))),
            };
        }
        self.store
            .get_draft(draft_id)?
            .ok_or_else(|| HrnError::Store(format!("draft `{draft_id}` vanished after edit")))
    }

    /// Reject a `pending` draft with an optional operator reason.
    pub fn reject_draft(&self, draft_id: &str, reason: Option<&str>) -> Result<RelayDraft> {
        let changed = self.store.reject_draft(draft_id, reason, now_unix_ms())?;
        if !changed {
            return match self.store.get_draft(draft_id)? {
                None => Err(HrnError::Store(format!("unknown draft `{draft_id}`"))),
                Some(existing) => Err(HrnError::Config(format!(
                    "draft `{draft_id}` cannot be rejected (status is `{}`)",
                    existing.status.as_str()
                ))),
            };
        }
        self.store
            .get_draft(draft_id)?
            .ok_or_else(|| HrnError::Store(format!("draft `{draft_id}` vanished after reject")))
    }

    /// Drain all currently available events from enabled sources once (`hrn relay run --once`).
    pub async fn run_once(&self, drain_timeout: std::time::Duration) -> Result<RunOnceReport> {
        let mut report = RunOnceReport::default();
        for id in &self.source_order {
            let Some(reg) = self.sources.get(id) else {
                continue;
            };
            if !reg.config.enabled {
                continue;
            }
            let cursor = self.store.get_cursor(&reg.config.id)?;
            let cancel = CancelFlag::new();
            let mut stream = reg.adapter.subscribe_events(cursor, cancel.clone()).await?;
            loop {
                let next = tokio::time::timeout(drain_timeout, stream.next()).await;
                match next {
                    Ok(Some(Ok(ev))) => {
                        report.processed += 1;
                        match self.process_event(&reg.adapter, &reg.config, ev).await {
                            Ok(EventOutcome::Duplicate) => report.duplicates += 1,
                            Ok(
                                EventOutcome::Ignored { .. }
                                | EventOutcome::RateLimited { .. }
                                | EventOutcome::Unroutable
                                | EventOutcome::LeaseConflict { .. },
                            ) => report.skipped += 1,
                            Ok(EventOutcome::Observed { .. }) => report.observed += 1,
                            Ok(EventOutcome::Drafted { .. }) => report.drafted += 1,
                            Ok(EventOutcome::Replied { .. }) => report.replied += 1,
                            Err(err) => report.errors.push(format!("{}: {err}", reg.config.id)),
                        }
                    }
                    Ok(Some(Err(err))) => {
                        report.errors.push(format!("{}: {err}", reg.config.id));
                        break;
                    }
                    Ok(None) | Err(_) => {
                        cancel.cancel();
                        break;
                    }
                }
            }
        }
        Ok(report)
    }

    /// Run all enabled sources concurrently until `cancel` is triggered (`hrn relay run`).
    pub async fn run_forever(self: Arc<Self>, cancel: CancelFlag) -> Result<()> {
        let mut set = JoinSet::new();
        for id in &self.source_order {
            let Some(reg) = self.sources.get(id) else {
                continue;
            };
            if !reg.config.enabled {
                continue;
            }
            let engine = Arc::clone(&self);
            let adapter = Arc::clone(&reg.adapter);
            let cfg = reg.config.clone();
            let task_cancel = cancel.child();
            set.spawn(async move {
                let cursor = engine.store.get_cursor(&cfg.id).ok().flatten();
                let Ok(mut stream) = adapter.subscribe_events(cursor, task_cancel.clone()).await
                else {
                    return;
                };
                while !task_cancel.is_cancelled() {
                    let next = tokio::select! {
                        () = task_cancel.cancelled() => break,
                        ev = stream.next() => ev,
                    };
                    match next {
                        Some(Ok(ev)) => {
                            let _ = engine.process_event(&adapter, &cfg, ev).await;
                        }
                        Some(Err(_)) => {}
                        None => break,
                    }
                }
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }
}

enum LeaseStep {
    Proceed(Option<String>),
    Conflict(Option<String>),
}

fn next_draft_id() -> String {
    let mut bytes = [0u8; 6];
    if getrandom::getrandom(&mut bytes).is_err() {
        let ts = now_unix_ms();
        return format!("drf_{ts:x}");
    }
    let mut out = String::with_capacity(16);
    out.push_str("drf_");
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}
