//! The daemon's opt-in phone listener: a [`MobileWebBackend`] over the in-process mux, plus
//! `[remote]` persistence for the `/v1/remote/*` admin routes.

use crate::remote_web::host_display_name;
use crate::toml_write;
use hrn_edge_ipc::remote_e2ee::devices::DeviceRegistry;
use hrn_edge_ipc::{
    DaemonHandle, MobileHostInfo, MobileWebBackend, MuxBackend, PairingStore, RemoteConfigDto,
    RemoteController, SessionPolicy,
};
use hrn_kernel::Result;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use toml_edit::{Item, Table, value};

const DEVICES_FILE: &str = "remote-devices.json";
const E2EE_FILE: &str = "remote-e2ee.bin";

/// Phone backend that only exposes mux tabs: the daemon's in-process mux, or the
/// `hrn remote pair` proxy to it.
pub(crate) struct MuxMobileBackend {
    mux: Arc<dyn MuxBackend>,
    host_name: String,
    capabilities: Vec<String>,
}

impl MuxMobileBackend {
    pub(crate) fn new(mux: Arc<dyn MuxBackend>, capabilities: Vec<String>) -> Self {
        Self {
            mux,
            host_name: host_display_name(),
            capabilities,
        }
    }
}

impl MobileWebBackend for MuxMobileBackend {
    fn host_info(&self) -> MobileHostInfo {
        MobileHostInfo {
            host_name: self.host_name.clone(),
            mode: "mux".to_owned(),
            active_session_id: None,
            models: Vec::new(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            capabilities: self.capabilities.clone(),
        }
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
    let devices = match DeviceRegistry::open(&data_dir.join(E2EE_FILE)) {
        Ok(devices) => devices,
        Err(err) => {
            crate::term::err_line(&format!("phone remote access disabled: {err}"));
            return None;
        }
    };
    if let Some(warning) = devices.warning() {
        crate::term::err_line(&format!("phone remote access: {warning}"));
    }
    let ctrl = RemoteController::with_devices(
        Arc::new(MuxMobileBackend::new(
            mux,
            hrn_edge_ipc::protocol::daemon_capabilities(),
        )),
        (Arc::new(store), Arc::new(devices)),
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
    if let Some(routes) = cfg.routes {
        let mut r = toml_edit::InlineTable::new();
        r.insert("lan", routes.lan.into());
        r.insert("tailscale", routes.tailscale.into());
        r.insert("relay", routes.relay.into());
        t.insert("routes", value(r));
    }
    if let Some(url) = cfg.relay_url.as_deref().filter(|u| !u.is_empty()) {
        t.insert("relay_url", value(url));
    }
    if let Some(legacy) = cfg.legacy_bearer {
        t.insert("legacy_bearer", value(legacy));
    }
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
            routes: Some(hrn_edge_ipc::tunnel::routes::RouteToggles {
                lan: false,
                tailscale: true,
                relay: true,
            }),
            relay_url: Some("https://relay.example.net".to_owned()),
            relay_token: None,
            legacy_bearer: Some(false),
        };
        save_remote_config(&path, &cfg).expect("save");
        let raw = std::fs::read_to_string(&path).expect("read");
        assert!(raw.contains("# keep me"), "{raw}");
        let probe: Probe = toml::from_str(&raw).expect("parse");
        assert_eq!(probe.remote, cfg);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
