//! `hrn relay status|drafts|approve|edit|reject|run [--once]` CLI handlers.

use crate::cli::RelayCommand;
use crate::sub_cmd::parse_loopback_url_addr;
use crate::term::out;
use hrn_chat_relay::{
    DaemonConnectionConfig, DaemonSideQueryBackend, RelayControlServer, RelayDraft, RelayEngine,
    RelayFileConfig, RelayStatusReport, RelayStore, SideQueryBackend,
};
use hrn_edge_ipc::{IpcClient, SideQueryRequest, SideQueryResponse, TabDto, WorkspaceDto, generate_token};
use hrn_kernel::{BoxFuture, CancelFlag, HrnError, Result};
use std::io::Read as _;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const RUN_ONCE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Offline fallback backend used by purely local commands (`status`, `drafts`, `reject`) when the
/// daemon is not running so operators can inspect the SQLite outbox without starting a daemon.
struct OfflineBackend;

impl SideQueryBackend for OfflineBackend {
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        Box::pin(async {
            Err(HrnError::Io(
                "hrn daemon is not connected for this offline relay command".to_owned(),
            ))
        })
    }

    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn side_query(
        &self,
        _tab_id: String,
        _req: SideQueryRequest,
    ) -> BoxFuture<Result<SideQueryResponse>> {
        Box::pin(async {
            Err(HrnError::Io(
                "hrn daemon is not connected for this offline relay command".to_owned(),
            ))
        })
    }
}

pub(crate) async fn run(
    command: RelayCommand,
    config_path: &Path,
    default_db_path: &Path,
    default_run_file: &Path,
) -> Result<()> {
    let cfg = load_or_default_config(config_path, matches!(command, RelayCommand::Run { .. }))?;
    let db_path = cfg.db_path.as_deref().unwrap_or(default_db_path);
    let store = Arc::new(RelayStore::open(db_path)?);

    let require_daemon = matches!(command, RelayCommand::Run { .. });
    let backend: Arc<dyn SideQueryBackend> =
        match connect_daemon(&cfg.daemon, default_run_file) {
            Ok(b) => b,
            Err(err) if require_daemon => return Err(err),
            Err(_) => Arc::new(OfflineBackend),
        };

    let engine = Arc::new(RelayEngine::from_config(&cfg, store, backend)?);

    match command {
        RelayCommand::Status { json } => {
            let report = engine.status()?;
            print_status(&report, config_path, db_path, json)
        }
        RelayCommand::Drafts { all, json } => {
            let drafts = engine.list_drafts(all)?;
            print_drafts(&drafts, json)
        }
        RelayCommand::Approve { id, json } => {
            let draft = engine.approve_draft(&id).await?;
            if json {
                out(&format!("{}\n", serde_json::to_string_pretty(&draft)?));
            } else {
                out(&format!(
                    "approved {} -> posted {} to thread `{}` (tab {}, redacted={})\n",
                    draft.id,
                    draft.posted_message_id.as_deref().unwrap_or("-"),
                    draft.thread_id,
                    draft.target_tab,
                    draft.redacted
                ));
            }
            Ok(())
        }
        RelayCommand::Edit {
            id,
            answer,
            stdin,
            json,
        } => handle_edit(&engine, &id, answer, stdin, json),
        RelayCommand::Reject { id, reason, json } => {
            let draft = engine.reject_draft(&id, reason.as_deref())?;
            if json {
                out(&format!("{}\n", serde_json::to_string_pretty(&draft)?));
            } else {
                out(&format!(
                    "rejected {} (thread `{}`)\n",
                    draft.id, draft.thread_id
                ));
            }
            Ok(())
        }
        RelayCommand::Run { once, json } => {
            if once {
                let report = engine.run_once(RUN_ONCE_DRAIN_TIMEOUT).await?;
                if json {
                    out(&format!("{}\n", serde_json::to_string_pretty(&report)?));
                } else {
                    out(&format!(
                        "relay run --once: processed={} drafted={} replied={} observed={} duplicates={} skipped={} errors={}\n",
                        report.processed,
                        report.drafted,
                        report.replied,
                        report.observed,
                        report.duplicates,
                        report.skipped,
                        report.errors.len()
                    ));
                }
                return Ok(());
            }

            let control_handle = maybe_start_control_server(&cfg, Arc::clone(&engine)).await?;
            if let Some(ref handle) = control_handle {
                out(&format!(
                    "hrn relay control API listening on http://{}\n",
                    handle.addr()
                ));
            }
            out(&format!(
                "hrn relay running ({} configured source(s), db={})\nPress Ctrl+C to stop.\n",
                cfg.sources.len(),
                db_path.display()
            ));
            let cancel = CancelFlag::new();
            let run_task = tokio::spawn(Arc::clone(&engine).run_forever(cancel.clone()));
            let _ = tokio::signal::ctrl_c().await;
            cancel.cancel();
            let _ = run_task.await;
            if let Some(handle) = control_handle {
                handle.shutdown().await;
            }
            out("hrn relay stopped.\n");
            Ok(())
        }
    }
}

fn handle_edit(
    engine: &RelayEngine,
    id: &str,
    answer: Option<String>,
    stdin: bool,
    json: bool,
) -> Result<()> {
    let body = if stdin {
        let mut buf = String::new();
        std::io::stdin()
            .read_to_string(&mut buf)
            .map_err(|e| HrnError::Io(format!("read draft answer from stdin: {e}")))?;
        buf
    } else {
        answer.ok_or_else(|| {
            HrnError::Config("`hrn relay edit` requires `--answer <TEXT>` or `--stdin`".to_owned())
        })?
    };
    let draft = engine.edit_draft(id, &body)?;
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(&draft)?));
    } else {
        out(&format!(
            "edited {} (thread `{}`, redacted={})\n",
            draft.id, draft.thread_id, draft.redacted
        ));
    }
    Ok(())
}

fn load_or_default_config(path: &Path, require_file: bool) -> Result<RelayFileConfig> {
    if path.is_file() {
        return RelayFileConfig::load(path);
    }
    if require_file {
        return Err(HrnError::Config(format!(
            "relay config not found at `{}` (create `~/.harness/relay.toml` or pass `--relay-config <PATH>`)",
            path.display()
        )));
    }
    Ok(RelayFileConfig::default())
}

fn connect_daemon(
    cfg: &DaemonConnectionConfig,
    default_run_file: &Path,
) -> Result<Arc<dyn SideQueryBackend>> {
    if let Some(url) = cfg.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let addr = parse_loopback_url_addr(url)?;
        let token_env = cfg
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                HrnError::Config("`[daemon] url` requires `[daemon] token_env`".to_owned())
            })?;
        let token = std::env::var(token_env).map_err(|_| {
            HrnError::Auth(format!(
                "daemon token env `{token_env}` is not set"
            ))
        })?;
        let client = IpcClient::new(addr, token.trim().to_owned(), None)?;
        return Ok(Arc::new(DaemonSideQueryBackend::new(
            client,
            cfg.workspace_id.clone(),
        )));
    }
    let rf = cfg.run_file.as_deref().unwrap_or(default_run_file);
    let client = IpcClient::from_run_file(rf)?;
    Ok(Arc::new(DaemonSideQueryBackend::new(
        client,
        cfg.workspace_id.clone(),
    )))
}

async fn maybe_start_control_server(
    cfg: &RelayFileConfig,
    engine: Arc<RelayEngine>,
) -> Result<Option<hrn_chat_relay::RelayControlHandle>> {
    let Some(listen) = cfg
        .control
        .listen
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    let addr: SocketAddr = listen
        .parse()
        .map_err(|e| HrnError::Config(format!("invalid [control] listen `{listen}`: {e}")))?;
    let token = match cfg
        .control
        .token_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(var) => std::env::var(var).map_err(|_| {
            HrnError::Auth(format!("relay control token env `{var}` is not set"))
        })?,
        None => generate_token()?,
    };
    let handle = RelayControlServer::bind(addr, token.trim().to_owned(), engine).await?;
    Ok(Some(handle))
}

fn print_status(
    report: &RelayStatusReport,
    config_path: &Path,
    db_path: &Path,
    json: bool,
) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(report)?));
        return Ok(());
    }
    out(&format!(
        "hrn relay status\n  config:          {}\n  db:              {}\n  events:          {}\n  thread_routes:   {}\n  message_routes:  {}\n  drafts:          {} pending / {} sent / {} rejected\n",
        config_path.display(),
        db_path.display(),
        report.store.total_events,
        report.store.thread_routes,
        report.store.message_routes,
        report.store.pending_drafts,
        report.store.sent_drafts,
        report.store.rejected_drafts,
    ));
    if report.sources.is_empty() {
        out("  sources:         (none configured)\n");
    } else {
        out("  sources:\n");
        for src in &report.sources {
            let allow = if src.workspace_allowlist.is_empty() {
                "NONE (fail-closed)".to_owned()
            } else {
                src.workspace_allowlist.join(", ")
            };
            out(&format!(
                "    - {} (enabled={}, mode={}, allow=[{}], director_fallback={}, cursor={})\n",
                src.id,
                src.enabled,
                src.delivery_mode.as_str(),
                allow,
                src.allow_director_fallback,
                src.last_event_id.as_deref().unwrap_or("-"),
            ));
        }
    }
    Ok(())
}

fn print_drafts(drafts: &[RelayDraft], json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(drafts)?));
        return Ok(());
    }
    if drafts.is_empty() {
        out("(no relay drafts)\n");
        return Ok(());
    }
    for d in drafts {
        let preview: String = d
            .answer
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .chars()
            .take(100)
            .collect();
        out(&format!(
            "{}\t{}\t{}\tthread={}\ttab={}\tredacted={}\t{}\n",
            d.id,
            d.status.as_str(),
            d.source_id,
            d.thread_id,
            d.target_tab,
            d.redacted,
            preview
        ));
    }
    Ok(())
}
