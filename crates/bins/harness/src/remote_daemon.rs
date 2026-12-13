//! The daemon's opt-in phone listener: a [`MobileWebBackend`] over the in-process mux, plus
//! `[remote]` persistence for the `/v1/remote/*` admin routes.

use crate::remote_web::host_display_name;
use crate::toml_write;
use hrn_edge_ipc::{
    CreateSessionRequest, DaemonEvent, DaemonHandle, MobileApproveRequest, MobileAskAnswerRequest,
    MobileHostInfo, MobileWebBackend, MuxBackend, PairingStore, RemoteConfigDto, RemoteController,
    SessionPolicy, SessionSummaryDto, SessionTranscriptDto, StartTurnRequest,
};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::broadcast;
use toml_edit::{Item, Table, value};

const DEVICES_FILE: &str = "remote-devices.json";

/// Phone backend that only exposes mux tabs; the legacy single-session API stays with
/// `hrn remote pair`.
pub(crate) struct DaemonMobileBackend {
    mux: Arc<dyn MuxBackend>,
    host_name: String,
}

impl DaemonMobileBackend {
    pub(crate) fn new(mux: Arc<dyn MuxBackend>) -> Self {
        Self {
            mux,
            host_name: host_display_name(),
        }
    }
}

fn no_sessions<T: Send + 'static>() -> BoxFuture<Result<T>> {
    Box::pin(async {
        Err(HrnError::NotFound(
            "the daemon phone listener serves mux tabs only (`/api/mux/*`)".to_owned(),
        ))
    })
}

impl MobileWebBackend for DaemonMobileBackend {
    fn host_info(&self) -> MobileHostInfo {
        MobileHostInfo {
            host_name: self.host_name.clone(),
            mode: "mux".to_owned(),
            active_session_id: None,
            models: Vec::new(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            capabilities: hrn_edge_ipc::protocol::daemon_capabilities(),
        }
    }
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(&self, _req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        no_sessions()
    }
    fn session_transcript(&self, _session_id: &str) -> BoxFuture<Result<SessionTranscriptDto>> {
        no_sessions()
    }
    fn start_turn(&self, _session_id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    fn steer(&self, _session_id: String, _text: String) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    fn interrupt(&self, _session_id: String) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    fn approve(&self, _session_id: String, _req: MobileApproveRequest) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    fn answer_ask(
        &self,
        _session_id: String,
        _req: MobileAskAnswerRequest,
    ) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    fn subscribe(
        &self,
        _session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        no_sessions()
    }
    fn mux_backend(&self) -> Option<Arc<dyn MuxBackend>> {
        Some(Arc::clone(&self.mux))
    }
}

/// Build the controller, attach it to the loopback API, and bind the listener if enabled.
/// A broken device file disables phone access for this run instead of failing the daemon.
pub(crate) async fn start(
    daemon: &DaemonHandle,
    mux: Arc<dyn MuxBackend>,
    (data_dir, config_path, host_key): (&Path, Option<PathBuf>, &str),
    config: &RemoteConfigDto,
) -> Option<Arc<RemoteController>> {
    let store = match PairingStore::persistent(&data_dir.join(DEVICES_FILE), SessionPolicy::DEVICE)
    {
        Ok(store) => store,
        Err(err) => {
            crate::term::err_line(&format!("phone remote access disabled: {err}"));
            return None;
        }
    };
    let ctrl = RemoteController::new(
        Arc::new(DaemonMobileBackend::new(mux)),
        Arc::new(store),
        host_key.to_owned(),
        config.clone(),
        Box::new(move |cfg| match config_path.as_deref() {
            Some(path) => save_remote_config(path, cfg),
            None => Ok(()),
        }),
    );
    daemon.attach_remote(Arc::clone(&ctrl));
    let status = ctrl.start().await;
    if let Some(err) = status.error.as_deref() {
        crate::term::err_line(&format!("phone remote access not started: {err}"));
    } else if let Some(bound) = status.bound.as_deref() {
        crate::term::out(&format!("phone remote access on {bound}\n"));
    }
    Some(ctrl)
}

/// Stop the phone listener, if it was started.
pub(crate) async fn stop(ctrl: Option<Arc<RemoteController>>) {
    if let Some(ctrl) = ctrl {
        ctrl.shutdown().await;
    }
}

/// Write the `[remote]` table, keeping the rest of the file and its comments.
pub(crate) fn save_remote_config(config_path: &Path, cfg: &RemoteConfigDto) -> Result<()> {
    toml_write::edit_document(config_path, |doc| {
        doc.insert("remote", Item::Table(remote_table(cfg)));
        Ok(())
    })?;
    Ok(())
}

fn remote_table(cfg: &RemoteConfigDto) -> Table {
    let mut t = Table::new();
    t.insert("enabled", value(cfg.enabled));
    t.insert("bind", value(cfg.bind.as_str()));
    t.insert("port", value(i64::from(cfg.port)));
    if !cfg.public_url.is_empty() {
        t.insert("public_url", value(cfg.public_url.as_str()));
    }
    t.insert(
        "pair_ttl_secs",
        value(i64::try_from(cfg.pair_ttl_secs).unwrap_or(i64::MAX)),
    );
    t.insert("default_role", value(cfg.default_role.as_str()));
    t
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(serde::Deserialize)]
    struct Probe {
        remote: RemoteConfigDto,
    }

    #[test]
    fn saved_remote_table_round_trips_through_config_parsing() {
        let dir = std::env::temp_dir().join(format!("hrn-remote-cfg-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("config.toml");
        std::fs::write(&path, "# keep me\n[mux]\nconfigured = true\n").expect("seed");
        let cfg = RemoteConfigDto {
            enabled: true,
            bind: "100.101.102.103".to_owned(),
            port: 48_123,
            public_url: "https://box.example.ts.net".to_owned(),
            pair_ttl_secs: 120,
            default_role: hrn_edge_ipc::MobileRole::View,
        };
        save_remote_config(&path, &cfg).expect("save");
        let raw = std::fs::read_to_string(&path).expect("read");
        assert!(raw.contains("# keep me"), "{raw}");
        let probe: Probe = toml::from_str(&raw).expect("parse");
        assert_eq!(probe.remote, cfg);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
