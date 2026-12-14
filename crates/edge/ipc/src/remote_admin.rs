//! Daemon-owned phone remote access: the opt-in `[remote]` listener lifecycle, `pq-e2ee-v1`
//! pairings with the desk confirm (3.4), and the loopback `/v1/remote/*` admin routes hrn-desk
//! and `hrn remote pair` drive (4.6).

use crate::http_util::{HeaderProfile, RespBody, err_to_response, json_error, json_ok, read_json};
use crate::mobile_web::{MobileWebBackend, MobileWebHandle, MobileWebServer};
use crate::mobile_web_auth::{MobileRole, PairingStore, discover_lan_addrs, is_tailscale_ip};
use crate::protocol::OkResponse;
use crate::qr::{EcLevel, QrMatrix};
use crate::remote_e2ee::devices::{DeviceRegistry, parse_role};
use crate::remote_e2ee::pairing::{PairingBook, PairingStatusDto};
use crate::remote_e2ee::store::RelayRecord;
use crate::tunnel::relay_client::{RelayClient, RelayReport, RelayState, RelayTarget};
use crate::tunnel::routes::{self, KIND_LAN, KIND_RELAY, RouteToggles};
use crate::tunnel::{HostInfo, TunnelHost};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use hrn_edge_e2ee::{pairing as e2ee_pairing, relay_id};
use hrn_kernel::{HrnError, Result};
use http::{Method, Request, Response, StatusCode};
use hyper::body::Incoming;
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

const PROFILE: HeaderProfile = HeaderProfile::Loopback;
const MAX_PAIR_TTL_SECS: u64 = 3600;
const MAX_WAIT_MS: u64 = 60_000;
const DECIDE_SETTLE: Duration = Duration::from_secs(5);

/// `[remote]` configuration exchanged over `GET /v1/remote` and `PUT /v1/remote/config`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteConfigDto {
    /// Whether the phone listener is bound at all.
    #[serde(default)]
    pub enabled: bool,
    /// `loopback`, `tailscale`, `lan`, `all` (`0.0.0.0`), or a literal IP address.
    #[serde(default = "default_bind")]
    pub bind: String,
    /// Listener port; `0` picks one on first start and it is then kept.
    #[serde(default)]
    pub port: u16,
    /// Optional `https://` base shown in the QR instead of the bound address (tunnel, Funnel).
    #[serde(default)]
    pub public_url: String,
    /// Pairing code lifetime in seconds.
    #[serde(default = "default_pair_ttl_secs")]
    pub pair_ttl_secs: u64,
    /// Role granted to newly paired phones.
    #[serde(default = "default_role")]
    pub default_role: MobileRole,
    /// Route kinds offered to phones; `None` in a PUT keeps the saved value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routes: Option<RouteToggles>,
    /// Relay origin (`https://relay.example.net`); empty clears it, `None` keeps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_url: Option<String>,
    /// Relay operator token. Write-only: stored sealed, never echoed.
    #[serde(default, skip_serializing)]
    pub relay_token: Option<String>,
    /// Older bearer phone apps allowed; `None` keeps the saved value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_bearer: Option<bool>,
}

fn default_bind() -> String {
    "tailscale".to_owned()
}

const fn default_pair_ttl_secs() -> u64 {
    300
}

const fn default_role() -> MobileRole {
    MobileRole::Control
}

impl Default for RemoteConfigDto {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: default_bind(),
            port: 0,
            public_url: String::new(),
            pair_ttl_secs: default_pair_ttl_secs(),
            default_role: default_role(),
            routes: None,
            relay_url: None,
            relay_token: None,
            legacy_bearer: None,
        }
    }
}

impl RemoteConfigDto {
    /// Route toggles in effect.
    pub fn route_toggles(&self) -> RouteToggles {
        self.routes.unwrap_or_default()
    }

    /// Whether older bearer apps are allowed from non-loopback peers. Unset, this is on only for
    /// a loopback bind.
    pub fn legacy_bearer_enabled(&self) -> bool {
        self.legacy_bearer
            .unwrap_or_else(|| match self.bind.trim() {
                "loopback" | "" => true,
                literal => literal.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()),
            })
    }

    fn relay_origin(&self) -> Option<&str> {
        self.relay_url.as_deref().filter(|u| !u.is_empty())
    }
}

/// `relay` in `GET /v1/remote`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayStatusDto {
    /// Relay origin; `null` when no relay is configured.
    pub url: Option<String>,
    /// `off|connecting|connected|error`.
    pub state: String,
    /// Why the relay is not connected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One address the listener could bind to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteCandidate {
    /// `loopback`, `tailscale`, or `lan`.
    pub kind: String,
    /// The address.
    pub ip: String,
}

/// Response of `GET /v1/remote` and `PUT /v1/remote/config`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteStatusDto {
    /// Saved configuration.
    pub config: RemoteConfigDto,
    /// Bound `ip:port` while the listener runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound: Option<String>,
    /// Addresses detected on this machine.
    pub candidates: Vec<RemoteCandidate>,
    /// Paired devices with a live session.
    pub devices_active: usize,
    /// `plain_http_lan` when the bearer would cross a LAN unencrypted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// Why the listener is not running although enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Relay state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayStatusDto>,
    /// Whether older bearer phone apps are allowed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_bearer: Option<bool>,
}

/// Body of `POST /v1/remote/pairings`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatePairingRequest {
    /// Role for the phone; defaults to `config.default_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<MobileRole>,
    /// QR lifetime; defaults to `config.pair_ttl_secs`, clamped to 30 s..1 h.
    #[serde(default, alias = "ttl_s", skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
}

/// Body of `POST /v1/remote/pairings/{id}/decide`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecidePairingRequest {
    /// The request being decided (`request.req_id` from the long-poll).
    pub req_id: String,
    /// Allow (`true`) or Deny.
    pub allow: bool,
}

/// Response of `POST /v1/remote/pairings/{id}/decide`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecidePairingResponse {
    /// State after the decision.
    pub state: String,
}

/// One paired phone in `GET /v1/remote/devices`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteDeviceDto {
    /// Device id.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Role.
    pub role: MobileRole,
    /// Pairing time, Unix ms.
    pub created_ms: u64,
    /// Last use, Unix ms.
    pub last_seen_ms: u64,
    /// Legacy bearer devices only: when the session lapses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<u64>,
    /// Legacy bearer devices only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ip: Option<String>,
    /// `e2ee` or `legacy`.
    pub kind: String,
    /// `pending|active` (e2ee only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// `lan|tailscale|relay` (e2ee only, once seen).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_route: Option<String>,
    /// Client platform (e2ee only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
}

/// QR module grid, row-major, one bit per module, MSB first, rows not padded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QrDto {
    /// Modules per side (no quiet zone).
    pub size: usize,
    /// Base64 of the packed bits.
    pub modules_b64: String,
}

impl QrDto {
    /// Pack `matrix`.
    pub fn from_matrix(matrix: &QrMatrix) -> Self {
        let size = matrix.size();
        let mut bytes = vec![0u8; (size * size).div_ceil(8)];
        for y in 0..size {
            for x in 0..size {
                if matrix.is_dark(x, y) {
                    let i = y * size + x;
                    if let Some(b) = bytes.get_mut(i / 8) {
                        *b |= 0x80 >> (i % 8);
                    }
                }
            }
        }
        Self {
            size,
            modules_b64: B64.encode(bytes),
        }
    }

    /// Whether module (`x`, `y`) is dark; `false` outside the grid or on bad base64.
    pub fn is_dark(&self, x: usize, y: usize) -> bool {
        if x >= self.size || y >= self.size {
            return false;
        }
        let Ok(bytes) = B64.decode(&self.modules_b64) else {
            return false;
        };
        let i = y * self.size + x;
        bytes.get(i / 8).is_some_and(|b| b & (0x80 >> (i % 8)) != 0)
    }
}

/// Response of `POST /v1/remote/pairings`. Holds a live secret: show it, never log it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairingDto {
    /// Handle for the long-poll, decide and cancel calls.
    pub id: String,
    /// Pair link (3.5): the bootstrap route plus `#<fragment>`, encoded in `qr`.
    pub url: String,
    /// The same pairing over the other enabled routes.
    pub alt_urls: Vec<String>,
    /// `hrn://pair?u=<base>&c=<code>&fp=<host key>` for older app builds; empty unless
    /// `legacy_bearer` is on.
    pub deep_link: String,
    /// Kind of the bootstrap route: `relay|tailscale|lan`.
    pub route: String,
    /// Unix milliseconds after which the code no longer redeems.
    pub expires_ms: u64,
    /// Role the phone will get.
    pub role: MobileRole,
    /// QR of `url`, error correction level M.
    pub qr: QrDto,
}

/// Response of `POST /v1/remote/devices/revoke-all`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevokeAllResponse {
    /// Device sessions dropped.
    pub revoked: usize,
}

/// Persists `[remote]` after a successful change.
pub type RemoteConfigSink = Box<dyn Fn(&RemoteConfigDto) -> Result<()> + Send + Sync>;

struct Inner {
    config: RemoteConfigDto,
    handle: Option<MobileWebHandle>,
    error: Option<String>,
    relay: Option<RelayClient>,
}

/// Owns the phone listener inside the daemon.
pub struct RemoteController {
    backend: Arc<dyn MobileWebBackend>,
    store: Arc<PairingStore>,
    tunnel: Arc<TunnelHost>,
    host_key: String,
    save: RemoteConfigSink,
    relay: Arc<std::sync::Mutex<Option<RelayStatusDto>>>,
    boot_id: [u8; 16],
    inner: tokio::sync::Mutex<Inner>,
}

impl RemoteController {
    /// Create a controller with an in-memory e2ee device registry; nothing is bound until
    /// [`Self::start`].
    pub fn new(
        backend: Arc<dyn MobileWebBackend>,
        store: Arc<PairingStore>,
        host_key: String,
        config: RemoteConfigDto,
        save: RemoteConfigSink,
    ) -> Arc<Self> {
        Self::with_devices(
            backend,
            (store, Arc::new(DeviceRegistry::in_memory())),
            host_key,
            config,
            save,
        )
    }

    /// Create a controller over the legacy bearer store and the sealed e2ee device registry.
    pub fn with_devices(
        backend: Arc<dyn MobileWebBackend>,
        (store, devices): (Arc<PairingStore>, Arc<DeviceRegistry>),
        host_key: String,
        config: RemoteConfigDto,
        save: RemoteConfigSink,
    ) -> Arc<Self> {
        let info = HostInfo {
            host_uuid: HostInfo::uuid_from_host_key(&host_key),
            host_name: backend.host_info().host_name,
            build: env!("CARGO_PKG_VERSION").to_owned(),
        };
        let tunnel = TunnelHost::new(devices, Arc::new(PairingBook::new()), info);
        Arc::new(Self {
            backend,
            store,
            tunnel,
            host_key,
            save,
            relay: Arc::new(std::sync::Mutex::new(None)),
            boot_id: crate::tunnel::relay_client::new_boot_id(),
            inner: tokio::sync::Mutex::new(Inner {
                config,
                handle: None,
                error: None,
                relay: None,
            }),
        })
    }

    /// The tunnel host behind `/ws/c` (and the relay client).
    pub fn tunnel(&self) -> Arc<TunnelHost> {
        Arc::clone(&self.tunnel)
    }

    /// Report the relay client's state for `GET /v1/remote`.
    pub fn set_relay_status(&self, status: RelayStatusDto) {
        *self
            .relay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(status);
    }

    /// Bind the listener when the saved config enables it. A bind failure is reported in the
    /// status, not returned, so a busy port never keeps the daemon from starting.
    pub async fn start(&self) -> RemoteStatusDto {
        let mut inner = self.inner.lock().await;
        let config = inner.config.clone();
        if let Err(err) = self.rebind(&mut inner, &config).await {
            inner.error = Some(err.to_string());
        }
        self.sync_relay(&mut inner).await;
        self.status_of(&inner)
    }

    /// Current state.
    pub async fn status(&self) -> RemoteStatusDto {
        let inner = self.inner.lock().await;
        self.status_of(&inner)
    }

    /// Validate, rebind, then save `config`. On failure the previous listener keeps running.
    pub async fn update(&self, mut config: RemoteConfigDto) -> Result<RemoteStatusDto> {
        validate(&config)?;
        let mut inner = self.inner.lock().await;
        config.routes = config.routes.or(inner.config.routes);
        config.legacy_bearer = config.legacy_bearer.or(inner.config.legacy_bearer);
        if config.relay_url.is_none() {
            config.relay_url.clone_from(&inner.config.relay_url);
        }
        if let Some(url) = config.relay_url.as_mut() {
            *url = url.trim().trim_end_matches('/').to_owned();
        }
        let token = config.relay_token.take();
        if config.relay_origin() != inner.config.relay_origin() || token.is_some() {
            let record = match (config.relay_origin(), token) {
                (None, _) => None,
                (Some(origin), Some(op_token)) => Some(RelayRecord {
                    origin: origin.to_owned(),
                    op_token,
                }),
                (Some(origin), None) => self.tunnel.devices.relay().map(|r| RelayRecord {
                    origin: origin.to_owned(),
                    op_token: r.op_token,
                }),
            };
            self.tunnel.devices.set_relay(record)?;
        }
        if config.enabled {
            let ip = resolve_bind(&config.bind)?;
            let unchanged = inner.handle.as_ref().is_some_and(|h| {
                h.addr().ip() == ip && (config.port == 0 || config.port == h.addr().port())
            });
            if !unchanged {
                let handle = MobileWebServer::bind_with_tunnel(
                    SocketAddr::new(ip, config.port),
                    Arc::clone(&self.backend),
                    Arc::clone(&self.store),
                    Some(Arc::clone(&self.tunnel)),
                    config.legacy_bearer_enabled(),
                )
                .await
                .map_err(|e| {
                    HrnError::Conflict(format!("cannot listen on {ip}:{}: {e}", config.port))
                })?;
                if let Some(old) = inner.handle.replace(handle) {
                    old.shutdown().await;
                }
            }
            if let Some(h) = inner.handle.as_ref() {
                config.port = h.addr().port();
                h.set_legacy_bearer(config.legacy_bearer_enabled());
            }
        } else if let Some(old) = inner.handle.take() {
            old.shutdown().await;
        }
        (self.save)(&config)?;
        inner.config = config;
        inner.error = None;
        self.refresh_routes(&inner);
        self.sync_relay(&mut inner).await;
        Ok(self.status_of(&inner))
    }

    /// Mint a pairing for the running listener: QR secret, pair link and QR (3.5).
    pub async fn create_pairing(&self, req: &CreatePairingRequest) -> Result<PairingDto> {
        let inner = self.inner.lock().await;
        let Some(handle) = inner.handle.as_ref() else {
            return Err(HrnError::InvalidState(
                "remote access is off; enable it first".to_owned(),
            ));
        };
        let role = req.role.unwrap_or(inner.config.default_role);
        let ttl_secs = req
            .ttl_secs
            .unwrap_or(inner.config.pair_ttl_secs)
            .clamp(30, MAX_PAIR_TTL_SECS);
        let bases = self.bootstrap_bases(handle.addr(), &inner.config)?;
        let Some((route, base)) = bases.first().cloned() else {
            return Err(HrnError::InvalidState(
                "no phone route is enabled; turn one on first".to_owned(),
            ));
        };
        let pairing = self
            .tunnel
            .pairings
            .create(role, Duration::from_secs(ttl_secs))?;
        let url = e2ee_pairing::pair_url(&base, &pairing.secret);
        let qr = QrDto::from_matrix(&QrMatrix::encode_with(&url, EcLevel::M)?);
        let deep_link = if inner.config.legacy_bearer_enabled() {
            let code = self
                .store
                .create_pairing(role, Duration::from_secs(ttl_secs))?;
            let (legacy_base, _) = display_bases(handle.addr(), &inner.config.public_url);
            format!(
                "hrn://pair?u={}&c={code}&fp={}",
                percent_encode(&legacy_base),
                percent_encode(&self.host_key)
            )
        } else {
            String::new()
        };
        Ok(PairingDto {
            id: pairing.id,
            alt_urls: bases
                .iter()
                .skip(1)
                .map(|(_, b)| e2ee_pairing::pair_url(b, &pairing.secret))
                .collect(),
            url,
            deep_link,
            route,
            expires_ms: pairing.expires_ms,
            role,
            qr,
        })
    }

    /// Long-poll a pairing (`wait` capped by the caller); `None` when unknown.
    pub async fn pairing_status(
        &self,
        id: &str,
        wait: Duration,
        seen: Option<&str>,
    ) -> Option<PairingStatusDto> {
        self.tunnel.pairings.wait(id, seen, wait).await
    }

    /// Allow or deny a pairing request; returns the state once the session acted on it.
    pub async fn decide_pairing(&self, id: &str, req: &DecidePairingRequest) -> Result<String> {
        let state = self.tunnel.pairings.decide(id, &req.req_id, req.allow)?;
        if state != "confirm" {
            return Ok(state);
        }
        Ok(self
            .tunnel
            .pairings
            .wait(id, Some("confirm"), DECIDE_SETTLE)
            .await
            .map_or(state, |s| s.state))
    }

    /// Cancel a pairing and wipe its secret; `false` when unknown.
    pub fn cancel_pairing(&self, id: &str) -> bool {
        self.tunnel.pairings.cancel(id)
    }

    /// Paired devices: e2ee first, then older bearer apps, each oldest first.
    pub fn devices(&self) -> Vec<RemoteDeviceDto> {
        let e2ee = self
            .tunnel
            .devices
            .list()
            .into_iter()
            .map(|d| RemoteDeviceDto {
                role: parse_role(&d.role),
                id: d.id,
                name: d.name,
                created_ms: d.created_ms,
                last_seen_ms: d.last_seen_ms,
                expires_ms: None,
                last_ip: None,
                kind: "e2ee".to_owned(),
                state: Some(d.state),
                last_route: (!d.last_route.is_empty()).then_some(d.last_route),
                platform: (!d.platform.is_empty()).then_some(d.platform),
            });
        let legacy = self
            .store
            .list_devices()
            .into_iter()
            .map(|d| RemoteDeviceDto {
                id: d.id,
                name: d.name,
                role: d.role,
                created_ms: d.created_ms,
                last_seen_ms: d.last_seen_ms,
                expires_ms: Some(d.expires_ms),
                last_ip: d.last_ip,
                kind: "legacy".to_owned(),
                state: None,
                last_route: None,
                platform: None,
            });
        e2ee.chain(legacy).collect()
    }

    /// Revoke one device (3.7): delete it, then end its sessions; `false` when unknown.
    pub fn revoke(&self, id: &str) -> Result<bool> {
        if self.tunnel.devices.revoke(id)? {
            return Ok(true);
        }
        Ok(self.store.revoke_device(id))
    }

    /// Revoke every device and outstanding code, and rotate `relay_secret`; the relay client
    /// moves to the new hid.
    pub async fn revoke_all(&self) -> Result<usize> {
        self.tunnel.pairings.cancel_all();
        let e2ee = self.tunnel.devices.revoke_all()?;
        let mut inner = self.inner.lock().await;
        self.refresh_routes(&inner);
        self.sync_relay(&mut inner).await;
        Ok(e2ee + self.store.revoke_all())
    }

    /// Stop the listener and the relay client (daemon shutdown).
    pub async fn shutdown(&self) {
        let mut inner = self.inner.lock().await;
        if let Some(client) = inner.relay.take() {
            client.shutdown().await;
        }
        if let Some(h) = inner.handle.take() {
            h.shutdown().await;
        }
    }

    /// The relay the client should serve: listener up, relay route on, token stored.
    fn relay_target(&self, inner: &Inner) -> Option<RelayTarget> {
        inner.handle.as_ref()?;
        if !inner.config.route_toggles().relay {
            return None;
        }
        let origin = inner.config.relay_origin()?;
        let relay = self.tunnel.devices.relay()?;
        let secret = self.tunnel.devices.relay_secret().ok()?;
        Some(RelayTarget {
            origin: origin.to_owned(),
            op_token: relay.op_token,
            relay_key: zeroize::Zeroizing::new(relay_id::relay_key(&secret, origin)),
        })
    }

    /// Start, restart or stop the relay client to match the config.
    async fn sync_relay(&self, inner: &mut Inner) {
        let target = self.relay_target(inner);
        if target.is_some() && inner.relay.as_ref().map(RelayClient::target) == target.as_ref() {
            return;
        }
        if let Some(old) = inner.relay.take() {
            old.shutdown().await;
        }
        let slot = Arc::clone(&self.relay);
        let Some(target) = target else {
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                inner.config.relay_origin().map(|origin| RelayStatusDto {
                    url: Some(origin.to_owned()),
                    state: "off".to_owned(),
                    error: None,
                });
            return;
        };
        let url = target.origin.clone();
        *slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(RelayStatusDto {
            url: Some(url.clone()),
            state: "connecting".to_owned(),
            error: None,
        });
        let report: RelayReport = Arc::new(move |state: RelayState| {
            let (state, error) = match state {
                RelayState::Connecting => ("connecting", None),
                RelayState::Connected => ("connected", None),
                RelayState::Error(e) => ("error", Some(e)),
            };
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(RelayStatusDto {
                url: Some(url.clone()),
                state: state.to_owned(),
                error,
            });
        });
        inner.relay = Some(RelayClient::spawn(
            self.tunnel(),
            target,
            self.boot_id,
            report,
        ));
    }

    async fn rebind(&self, inner: &mut Inner, config: &RemoteConfigDto) -> Result<()> {
        if let Some(old) = inner.handle.take() {
            old.shutdown().await;
        }
        if !config.enabled {
            return Ok(());
        }
        let ip = resolve_bind(&config.bind)?;
        let handle = MobileWebServer::bind_with_tunnel(
            SocketAddr::new(ip, config.port),
            Arc::clone(&self.backend),
            Arc::clone(&self.store),
            Some(Arc::clone(&self.tunnel)),
            config.legacy_bearer_enabled(),
        )
        .await?;
        if config.port == 0 {
            let mut saved = config.clone();
            saved.port = handle.addr().port();
            (self.save)(&saved)?;
            inner.config = saved;
        }
        inner.handle = Some(handle);
        inner.error = None;
        self.refresh_routes(inner);
        Ok(())
    }

    fn status_of(&self, inner: &Inner) -> RemoteStatusDto {
        let bound = inner.handle.as_ref().map(MobileWebHandle::addr);
        RemoteStatusDto {
            config: inner.config.clone(),
            bound: bound.map(|a| a.to_string()),
            candidates: candidates(),
            devices_active: self.store.connected_count() + self.tunnel.devices.live_count(),
            warning: self
                .tunnel
                .devices
                .warning()
                .map(str::to_owned)
                .or_else(|| {
                    bound.and_then(|a| transport_warning(a.ip(), &inner.config.public_url))
                }),
            error: inner.error.clone(),
            relay: Some(self.relay_status(&inner.config)),
            legacy_bearer: Some(inner.config.legacy_bearer_enabled()),
        }
    }

    fn relay_status(&self, config: &RemoteConfigDto) -> RelayStatusDto {
        let Some(origin) = config.relay_origin() else {
            return RelayStatusDto {
                url: None,
                state: "off".to_owned(),
                error: None,
            };
        };
        let reported = self
            .relay
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        reported
            .filter(|r| r.url.as_deref() == Some(origin))
            .unwrap_or_else(|| RelayStatusDto {
                url: Some(origin.to_owned()),
                state: "error".to_owned(),
                error: Some("relay_unavailable".to_owned()),
            })
    }

    /// `(pair link base, ROUTES url)` of the configured relay.
    fn relay_urls(&self, config: &RemoteConfigDto) -> Result<Option<(String, String)>> {
        let Some(origin) = config.relay_origin() else {
            return Ok(None);
        };
        let Some(relay) = self.tunnel.devices.relay() else {
            return Ok(None);
        };
        let secret = self.tunnel.devices.relay_secret()?;
        let key = relay_id::relay_key(&secret, origin);
        let hid = relay_id::hid_b64(relay.op_token.as_bytes(), &key);
        let ws = origin
            .strip_prefix("https://")
            .map(|rest| format!("wss://{rest}"))
            .or_else(|| origin.strip_prefix("http://").map(|r| format!("ws://{r}")))
            .unwrap_or_else(|| origin.to_owned());
        Ok(Some((
            format!("{origin}/h/{hid}/"),
            format!("{ws}/h/{hid}/ws/c"),
        )))
    }

    /// Pair link bases in QR order (11): relay, Tailscale, then Same Wi-Fi.
    fn bootstrap_bases(
        &self,
        bound: SocketAddr,
        config: &RemoteConfigDto,
    ) -> Result<Vec<(String, String)>> {
        let toggles = config.route_toggles();
        let mut out = Vec::new();
        if toggles.relay
            && let Some((base, _)) = self.relay_urls(config)?
        {
            out.push((KIND_RELAY.to_owned(), base));
        }
        let public = config.public_url.trim().trim_end_matches('/');
        if public.is_empty() {
            let mut direct = routes::direct_routes(bound, toggles);
            direct.sort_by_key(|r| r.k == KIND_LAN);
            for r in direct {
                let base = r
                    .url
                    .strip_prefix("ws://")
                    .and_then(|u| u.strip_suffix("ws/c"))
                    .map(|u| format!("http://{u}"));
                if let Some(base) = base {
                    out.push((r.k, base));
                }
            }
        } else {
            let kind = routes::kind_of(bound.ip());
            if toggles.allows(kind) {
                out.push((kind.to_owned(), format!("{public}/")));
            }
        }
        Ok(out)
    }

    fn refresh_routes(&self, inner: &Inner) {
        let Some(bound) = inner.handle.as_ref().map(MobileWebHandle::addr) else {
            self.tunnel.set_routes(routes::RouteBook::default());
            return;
        };
        let toggles = inner.config.route_toggles();
        let relay = self.relay_urls(&inner.config).ok().flatten();
        self.tunnel.set_routes(routes::book(
            routes::direct_routes(bound, toggles),
            relay.as_ref().map(|(_, ws)| ws.as_str()),
            toggles,
        ));
    }
}

/// `host[:port]` naming this machine: `localhost` or a loopback IP literal.
fn is_loopback_authority(authority: &str) -> bool {
    let host = match authority.strip_prefix('[') {
        Some(v6) => match v6.split_once(']') {
            Some((ip, rest)) if rest.is_empty() || rest.starts_with(':') => ip,
            _ => return false,
        },
        None => match authority.split_once(':') {
            Some((h, port)) if !port.contains(':') => h,
            Some(_) => return false,
            None => authority,
        },
    };
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn validate(config: &RemoteConfigDto) -> Result<()> {
    let url = config.public_url.trim();
    if !url.is_empty() && !url.starts_with("https://") && !url.starts_with("http://") {
        return Err(HrnError::Config(
            "public_url must start with https:// or http://".to_owned(),
        ));
    }
    if url.contains('#') || url.contains('?') {
        return Err(HrnError::Config(
            "public_url must not carry a query or fragment".to_owned(),
        ));
    }
    if let Some(relay) = config
        .relay_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
    {
        let (rest, plain) = match relay.strip_prefix("https://") {
            Some(rest) => (rest, false),
            None => (
                relay.strip_prefix("http://").ok_or_else(|| {
                    HrnError::Config("relay_url must start with https://".to_owned())
                })?,
                true,
            ),
        };
        let host = rest.trim_end_matches('/');
        if host.is_empty() || host.contains(['/', '?', '#', '@', ' ']) {
            return Err(HrnError::Config(
                "relay_url must be an origin like https://relay.example.net".to_owned(),
            ));
        }
        if plain && !is_loopback_authority(host) {
            return Err(HrnError::Config(
                "relay_url may use http:// only for a loopback relay".to_owned(),
            ));
        }
    }
    if config.enabled {
        resolve_bind(&config.bind)?;
    }
    Ok(())
}

/// Resolve a `bind` setting to an address.
pub fn resolve_bind(bind: &str) -> Result<IpAddr> {
    let bind = bind.trim();
    match bind {
        "loopback" | "" => Ok(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        "all" => Ok(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
        "tailscale" => discover_lan_addrs()
            .into_iter()
            .find(|ip| is_tailscale_ip(*ip))
            .ok_or_else(|| HrnError::Config("no Tailscale address on this machine".to_owned())),
        "lan" => discover_lan_addrs()
            .into_iter()
            .find(|ip| !is_tailscale_ip(*ip))
            .ok_or_else(|| HrnError::Config("no LAN address on this machine".to_owned())),
        literal => literal
            .parse()
            .map_err(|_| HrnError::Config(format!("invalid remote bind `{literal}`"))),
    }
}

/// Addresses worth offering in a picker.
pub fn candidates() -> Vec<RemoteCandidate> {
    let mut out = vec![RemoteCandidate {
        kind: "loopback".to_owned(),
        ip: Ipv4Addr::LOCALHOST.to_string(),
    }];
    out.extend(discover_lan_addrs().into_iter().map(|ip| {
        RemoteCandidate {
            kind: if is_tailscale_ip(ip) {
                "tailscale"
            } else {
                "lan"
            }
            .to_owned(),
            ip: ip.to_string(),
        }
    }));
    out
}

/// `plain_http_lan` when phones would send the bearer over an unencrypted LAN hop.
pub fn transport_warning(bound: IpAddr, public_url: &str) -> Option<String> {
    let public = public_url.trim();
    if !public.is_empty() {
        return (!public.starts_with("https://")).then(|| "plain_http_public_url".to_owned());
    }
    if bound.is_loopback() || is_tailscale_ip(bound) {
        return None;
    }
    Some("plain_http_lan".to_owned())
}

fn display_bases(bound: SocketAddr, public_url: &str) -> (String, Vec<String>) {
    let public = public_url.trim().trim_end_matches('/');
    let port = bound.port();
    let lan: Vec<String> = if bound.ip().is_unspecified() {
        discover_lan_addrs()
            .into_iter()
            .map(|ip| format!("http://{}", SocketAddr::new(ip, port)))
            .collect()
    } else {
        Vec::new()
    };
    if !public.is_empty() {
        return (public.to_owned(), lan.into_iter().take(3).collect());
    }
    if bound.ip().is_unspecified() {
        let mut it = lan.into_iter();
        let primary = it
            .next()
            .unwrap_or_else(|| format!("http://127.0.0.1:{port}"));
        return (primary, it.take(3).collect());
    }
    (format!("http://{bound}"), Vec::new())
}

fn percent_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Route an authenticated loopback `/v1/remote/*` request.
pub(crate) async fn handle_remote_admin_request(
    ctrl: &RemoteController,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "remote"]) => json_ok(PROFILE, StatusCode::OK, &ctrl.status().await),
        (&Method::PUT, ["v1", "remote", "config"]) => {
            match read_json::<RemoteConfigDto>(req, PROFILE).await {
                Ok(cfg) => match ctrl.update(cfg).await {
                    Ok(status) => json_ok(PROFILE, StatusCode::OK, &status),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "remote", "pairings"]) => {
            match read_json::<CreatePairingRequest>(req, PROFILE).await {
                Ok(body) => match ctrl.create_pairing(&body).await {
                    Ok(p) => json_ok(PROFILE, StatusCode::CREATED, &p),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::GET, ["v1", "remote", "pairings", id]) => {
            let query = req.uri().query();
            let wait_ms = query_param(query, "wait_ms")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0)
                .min(MAX_WAIT_MS);
            let seen = query_param(query, "seen");
            match ctrl
                .pairing_status(id, Duration::from_millis(wait_ms), seen.as_deref())
                .await
            {
                Some(st) => json_ok(PROFILE, StatusCode::OK, &st),
                None => pairing_not_found(id),
            }
        }
        (&Method::POST, ["v1", "remote", "pairings", id, "decide"]) => {
            match read_json::<DecidePairingRequest>(req, PROFILE).await {
                Ok(body) => match ctrl.decide_pairing(id, &body).await {
                    Ok(state) => json_ok(PROFILE, StatusCode::OK, &DecidePairingResponse { state }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::DELETE, ["v1", "remote", "pairings", id]) => {
            if ctrl.cancel_pairing(id) {
                json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true })
            } else {
                pairing_not_found(id)
            }
        }
        (&Method::GET, ["v1", "remote", "devices"]) => {
            json_ok(PROFILE, StatusCode::OK, &ctrl.devices())
        }
        (&Method::POST, ["v1", "remote", "devices", "revoke-all"]) => match ctrl.revoke_all().await
        {
            Ok(revoked) => json_ok(PROFILE, StatusCode::OK, &RevokeAllResponse { revoked }),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::POST, ["v1", "remote", "devices", id, "revoke"]) => match ctrl.revoke(id) {
            Ok(true) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
            Ok(false) => err_to_response(
                PROFILE,
                &HrnError::NotFound(format!("device `{id}` is not paired")),
            ),
            Err(err) => err_to_response(PROFILE, &err),
        },
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown remote route"),
    }
}

fn pairing_not_found(id: &str) -> Response<RespBody> {
    err_to_response(
        PROFILE,
        &HrnError::NotFound(format!("pairing `{id}` not found")),
    )
}

fn query_param(query: Option<&str>, name: &str) -> Option<String> {
    query?.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        (k == name).then(|| v.to_owned())
    })
}

#[cfg(test)]
#[path = "remote_admin_tests.rs"]
mod tests;

const LONG_POLL_SLACK: Duration = Duration::from_secs(10);

impl crate::client::IpcClient {
    /// `POST /v1/remote/pairings`.
    pub async fn remote_create_pairing(&self, req: &CreatePairingRequest) -> Result<PairingDto> {
        self.request_json(Method::POST, "/v1/remote/pairings", Some(req))
            .await
    }

    /// `GET /v1/remote/pairings/{id}?wait_ms=` long-poll, holding while the state is `seen`.
    pub async fn remote_pairing_status(
        &self,
        id: &str,
        wait: Duration,
        seen: Option<&str>,
    ) -> Result<PairingStatusDto> {
        let wait_ms = u64::try_from(wait.as_millis()).unwrap_or(MAX_WAIT_MS);
        let seen = seen.map(|s| format!("&seen={s}")).unwrap_or_default();
        self.request_json_with_timeout(
            Method::GET,
            &format!("/v1/remote/pairings/{id}?wait_ms={wait_ms}{seen}"),
            Option::<&()>::None,
            wait + LONG_POLL_SLACK,
        )
        .await
    }

    /// `POST /v1/remote/pairings/{id}/decide`.
    pub async fn remote_decide_pairing(
        &self,
        id: &str,
        req: &DecidePairingRequest,
    ) -> Result<DecidePairingResponse> {
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/remote/pairings/{id}/decide"),
            Some(req),
            DECIDE_SETTLE + LONG_POLL_SLACK,
        )
        .await
    }

    /// `DELETE /v1/remote/pairings/{id}`.
    pub async fn remote_cancel_pairing(&self, id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::DELETE,
                &format!("/v1/remote/pairings/{id}"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }
}
